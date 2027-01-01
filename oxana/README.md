# Oxana

[![Build Status](https://img.shields.io/github/actions/workflow/status/pragmaplatform/oxana/test.yml?branch=main)](https://github.com/pragmaplatform/oxana/actions)
[![Latest Version](https://img.shields.io/crates/v/oxana.svg)](https://crates.io/crates/oxana)
[![docs.rs](https://img.shields.io/docsrs/oxana)](https://docs.rs/oxana/latest)

Oxana is a Redis-backed job queue for Rust. Async workers process typed jobs on Tokio.
Retries and crash recovery can run a job more than once, so handlers should be idempotent.

[Website](https://oxana.run/) · [Quick start](#quick-start) · [Examples](https://github.com/pragmaplatform/oxana/tree/main/oxana/examples) · [Benchmarks](#benchmarks) · [Web dashboard](#web-dashboard) · [Core concepts](#core-concepts) · [Beta API docs](https://docs.rs/oxana/3.0.0-beta.5/oxana/)

This README covers **Oxana 3.0.0-beta.5**. Upgrading from 2.x? See the [migration guide](https://github.com/pragmaplatform/oxana/blob/main/MIGRATION.md). For the stable release, use `cargo add oxana@2 --features registry` and follow the [2.9.2 documentation](https://docs.rs/oxana/2.9.2/oxana/).

![Oxana dashboard with demo job counts, an hour of queue lengths, and active and paused queues](https://raw.githubusercontent.com/pragmaplatform/oxana/refs/heads/main/web.png)

## Key Features

| Feature | Behavior |
| --- | --- |
| Jobs and workers | Use `#[derive(oxana::Job)]` and `#[oxana::worker]` or implement the traits manually. Workers receive per-job metadata and can share application state. |
| Runtime | Recover interrupted jobs using heartbeats. Configure polling and graceful shutdown. Drain one queue or exit after processing a set number of jobs. |
| Retries | Configure retry limits and backoff. Return `Snooze` to postpone a job without using a retry or `Terminal` to move it directly to the dead queue. |
| Scheduling | Enqueue now, after a delay, or at a specific time. Run cron jobs on static queues and expose jobs for on-demand runs. |
| Queues | Use static queues or discover dynamic subqueues. Select or exclude queues per runtime, pause or resume them, and set fixed or adjustable concurrency. |
| Monitoring | Mount the `oxana-web` dashboard in Axum or use the separate `oxana-mcp` server for read-only access with a bearer token. |
| Deduplication | Skip or replace duplicates by unique ID. Each enqueue reports its outcome. Cron jobs require `Skip`. |
| Job management | Look up, list, or delete jobs. Retry pending failures, revive dead jobs, and clear queues. |
| Metrics | Track queue length, latency, rates, drain estimates, and worker timing histograms. Query up to 24 hours of history or export Prometheus metrics. |
| Throttling | Set a limit and time window per queue, with optional per-job costs. |
| State and progress | Persist checkpoints, cursors, totals, and notes across attempts. Resume iteration with `iter_with_progress` or opt out of restoring state. |
| Batches | Enqueue multiple jobs in one call. Batch workers collect jobs until they reach a size limit or timeout. |
| Diagnostics | Job tracing and Sentry error reporting are on by default. Enable `sentry-panic` for panic reports or supply a custom failure reporter. |
| Registration | Register components explicitly or via `registry`. Inspect them with `runtime.catalog()`. Workers can accept legacy job names. |
| Retention | Oxana cleans up expired job payloads automatically. Set a separate limit for dead jobs per namespace. |
| Redis | Configure namespaces, pools, timeouts, and connection retries for claimed jobs. Optionally store metrics and counters in a separate Redis instance. |

## Quick Start

Start with Rust 1.89 or newer and a running Redis instance. In a new binary project, add the beta with the `registry` feature for automatic worker and queue registration.

```bash
cargo add oxana@3.0.0-beta.5 --features registry
cargo add serde --features derive
cargo add tokio --features macros,rt-multi-thread
```

Set `REDIS_URL` to point to your Redis instance.

```bash
export REDIS_URL=redis://127.0.0.1:6379
```

Put the following in `src/main.rs`. Here, `ComponentRegistry` discovers the queue and worker.

```rust
use oxana::Storage;
use serde::{Deserialize, Serialize};

#[derive(oxana::Registry)]
struct ComponentRegistry(oxana::ComponentRegistry<MyContext>);

struct MyContext {
    label: String,
}

#[derive(Debug, Serialize, Deserialize, oxana::Job)]
struct MyJob {
    data: String,
}

struct MyWorker {
    ctx: oxana::Ctx<MyContext>,
}

#[oxana::worker(context = MyContext)]
impl MyWorker {
    async fn process(&self, job: MyJob) -> Result<(), oxana::BoxError> {
        println!("{}: {}", self.ctx.label, job.data);
        Ok(())
    }
}

#[derive(oxana::Queue)]
#[oxana(key = "my_queue", concurrency = 2)]
struct MyQueue;

#[tokio::main]
async fn main() -> Result<(), oxana::OxanaError> {
    let storage = Storage::from_env()?;
    let runtime = storage
        .runtime(MyContext { label: "Processing".into() })
        .register::<ComponentRegistry>();

    storage.enqueue(MyQueue, MyJob { data: "hello".into() }).await?;
    runtime.run().await?;
    Ok(())
}
```

Start the worker with `cargo run`. It prints `Processing: hello` and waits for more jobs. Press Ctrl+C to shut it down.

Examples: [scheduling](https://github.com/pragmaplatform/oxana/blob/main/oxana/examples/scheduled.rs), [cron](https://github.com/pragmaplatform/oxana/blob/main/oxana/examples/cron.rs), [unique jobs](https://github.com/pragmaplatform/oxana/blob/main/oxana/examples/unique.rs), [dynamic queues](https://github.com/pragmaplatform/oxana/blob/main/oxana/examples/dynamic.rs), [throttling](https://github.com/pragmaplatform/oxana/blob/main/oxana/examples/throttled.rs), [batches](https://github.com/pragmaplatform/oxana/blob/main/oxana/examples/batch.rs), and [resumable jobs](https://github.com/pragmaplatform/oxana/blob/main/oxana/examples/resumable.rs).

## Benchmarks

| Redis 8.10.1 | Jobs/s |
| --- | ---: |
| Individual jobs | **47,309** |
| Batch jobs | **183,524** |

Individual jobs are timed from enqueue through shutdown. Batch jobs start with a full queue and run in groups of up to 50.

These medians come from three runs at [`516d507`](https://github.com/pragmaplatform/oxana/tree/516d507) with [`.high_throughput()`](#throughput-and-idle-pickup), one process and one queue at concurrency 100. Faster polling and prefetching increase idle Redis traffic and memory use.

<details>
<summary>Reproduce the Redis benchmarks on Linux</summary>

Oxana and Redis ran on the same Intel Core i9-13900 (24 cores, 62.5 GiB RAM) over loopback. Each release run used four Tokio threads, a 50-connection pool and 1,000 warmup jobs per sample.

The individual test enqueues 30,000 no-op jobs in lists of 100 while processing each job separately. The batch test processes 100,000 preloaded no-op jobs with a 10 ms batch timeout. Both timers include worker startup, acknowledgments and shutdown.

Use [Oxana at 516d507](https://github.com/pragmaplatform/oxana/tree/516d507), Rust 1.100.1, Python 3.9+ and Docker. Start a disposable Redis 8.10.1 instance with persistence off. We pinned Redis to CPU 2 and the benchmark to CPUs 4, 6, 8, 10 and 12. Adjust the CPU IDs for your host.

```sh
docker run --rm -d --name oxana-bench --network host --cpuset-cpus=2 \
  redis@sha256:298e5b3bc566bade82f46ad5511777a4a07a294097ce16ada2f6a42be5239df5 \
  redis-server --bind 127.0.0.1 --port 46182 --save '' --appendonly no
docker exec oxana-bench redis-cli -p 46182 ping
```

Once Redis returns `PONG`, run the suite from the repository root. The [benchmark guide](https://github.com/pragmaplatform/oxana/blob/516d5070e3fea39e19153528cb3fd839ae0ac45e/BENCHMARKS.md) describes the cases. These commands print the two medians from the saved samples.

```sh
export REDIS_URL=redis://127.0.0.1:46182/0
unset REDIS_STATS_URL
out=$(mktemp -d)
taskset -c 4,6,8,10,12 python3 scripts/queue_bench.py run --high-throughput > "$out/jobs.json"
docker stop oxana-bench
python3 - "$out/jobs.json" <<'PYTHON'
import json, statistics, sys

with open(sys.argv[1]) as results:
    samples = json.load(results)["samples"]
for name, case in [("Individual jobs", "end_to_end"), ("Batch jobs", "batch_worker")]:
    print(name, f"{statistics.median(samples[case + '/jobs_s']):,.0f} jobs/s")
PYTHON
```

</details>

## Web Dashboard

The `oxana-web` crate includes the dashboard and its assets. Add it to your Axum application with `cargo add oxana-web@3.0.0-beta.5` and nest its router under the same path you pass to `OxanaWebState`.

```rust
use oxana_web::OxanaWebState;

let runtime = storage
    .runtime(MyContext { label: "Processing".into() })
    .register::<ComponentRegistry>();
let catalog = runtime.catalog();

let oxana_router = oxana_web::router(OxanaWebState::new(
    storage.clone(),
    catalog,
    "/oxana".to_string(),
));

let app = your_app_router().nest("/oxana", oxana_router);
```

The dashboard shows active jobs, queues, worker metrics, cron schedules, scheduled jobs, retries, and dead jobs. Management actions include:

- Manually trigger cron jobs or enqueue jobs marked `#[oxana(on_demand)]`.
- Pause and resume queues, or change dynamic queue concurrency.
- Run pending retries immediately, revive dead jobs individually or in bulk, or clear the dead queue.
- Delete individual jobs or clear queues.

Routes below are relative to the mount path (`/oxana` in the example):

- `/` — overview and job statistics
- `/busy` — jobs currently being processed
- `/queues` and `/queues/{queue_key}` — queue statistics and queued jobs
- `/jobs/{job_id}` — job details, including state, progress, and errors
- `/metrics` and `/metrics/job?worker=...` — execution metrics and worker details
- `/cron` — cron schedules
- `/on-demand` — manually enqueue registered on-demand jobs
- `/scheduled`, `/retries`, and `/dead` — scheduled jobs, pending retries, and dead jobs

See the [web example](https://github.com/pragmaplatform/oxana/blob/main/oxana-web/examples/web.rs) for a complete application. The router exposes job data and management actions; apply your application's authentication and access controls when mounting it.

For monitoring through MCP clients, use the separate [oxana-mcp crate](https://github.com/pragmaplatform/oxana/tree/main/oxana-mcp). It serves bearer-authenticated, read-only tools for queue statistics, jobs, processes, and metrics.

## Core Concepts

### Jobs and Workers

Jobs carry the data that gets enqueued and define enqueue-time metadata. Workers define the processing logic for jobs. Derive `oxana::Job` on the payload. Put `#[oxana::worker]` on the inherent impl containing `async fn process` or `async fn process_batch`. The macro infers the job and error types from the signature and boxes the handler future. Method attributes such as `#[tracing::instrument(skip_all)]` stay on the handler.

Each worker handles one job type. For a manual `impl oxana::Worker`, set `type Job = MyJob;` and `type Error`, then implement `process` for single jobs or `process_batch` and `batch_config` for batches.

Combine execution options in one attribute, for example `#[oxana::worker(max_retries = 3, timeout_ms = 5000)]`. Keep persisted names such as `#[oxana(name = "send.email")]` on the job.

| `Job` attributes (enqueue-time) | `Worker` attributes (execution-time) |
| --- | --- |
| `#[oxana(unique_id = "worker_{id}")]` - define unique job identifiers | `#[oxana::worker(job = MyJob)]` - specify the job when using a batch type alias |
| `#[oxana(on_conflict = Skip)]` - handle unique job conflicts (Skip or Replace) | `#[oxana::worker(context = MyContext)]` - set worker context type |
| `#[oxana(resurrect = false)]` - disable crash resurrection for this job type | `#[oxana::worker(from_context = false)]` - supply your own `FromContext` implementation |
| `#[oxana(resume = false)]` - reset prior-attempt job state on retry | `#[oxana::worker(registry = MyRegistry)]` - choose component registry |
| `#[oxana(throttle_cost = 2)]` - set per-job throttle cost | `#[oxana::worker(max_retries = 3)]` - set maximum retry attempts |
| `#[oxana(on_demand)]` - expose the job in the web dashboard for manual enqueueing | `#[oxana::worker(retry_delay_secs = 5)]` or `retry_delay_ms = 500` - set a fixed retry delay |
| `#[oxana(aliases("old::SendEmail", "mail.send"))]` - accept previous job names | `#[oxana::worker(timeout_ms = 5000)]` - limit each job or batch execution to five seconds |
| `#[oxana(expires_after_ms = 300_000)]` - allow five minutes to start | `#[oxana::worker(cron(schedule = "*/5 * * * * *", queue = MyQueue))]` - schedule periodic jobs |
| `#[oxana(deadline = Self::deadline)]` - set a UTC deadline per job | `#[oxana::worker(batch_size = 100, batch_timeout_ms = 500)]` - process jobs in batches |

Workers accept the current job and worker type names automatically. Use aliases for older type paths or persisted names. New jobs and unique IDs always use `Job::name()`.

For unique jobs, `Skip` and `Replace` also check the same unique key under each explicit `Job::aliases()` name. `Skip` leaves existing jobs untouched and returns the requested canonical ID. `Replace` consolidates all pending matches into one canonical job unless any match is claimed, in which case it skips the entire replacement. Automatic type names and worker registration aliases only affect worker lookup.

Manual workers can return `Some(oxana::CronConfig::new::<MyQueue>("*/5 * * * * *"))` from `Worker::cron()`. Cron jobs require a static queue and a job type that deserializes from `{}`.
They may define a `unique_id` to prevent overlapping occurrences. Their conflict strategy
must be `Skip`; `on_conflict = Replace` is rejected because replacing an in-flight occurrence can
corrupt the following occurrence.

For a dynamic delay, set `retry_delay = Self::delay` and implement `fn delay(&self, job: &MyJob, retries: u32) -> std::time::Duration`. The global `retry_delay_override` callback receives the error, retry count, and default duration. Return `Some(duration)` to override it or `None` to keep it.

For job hooks, `Self::...` resolves to the job type. For worker hooks, `Self::...` resolves to the worker type.

On-demand argument templates infer editable placeholders from field types. Numeric primitives and common numeric ID newtypes named `*Id` or `*ID` are prefilled with `0`.

By default, `process_batch` returns one result for the whole batch. Any `Ok` acknowledges every job. An ordinary error applies to every job according to its retry policy.

For [per-job outcomes](https://github.com/pragmaplatform/oxana/blob/main/oxana/examples/batch_results.rs), return `Err(oxana::BatchResults::new(results).into())` from a batch handler with return type `Result<(), oxana::BoxError>`. Supply one `Result<(), oxana::BoxError>` per input in the same order. The worker macro discards values returned inside `Ok`. A wrong count, panic, or timeout fails the whole attempt before any job is acknowledged. Oxana acknowledges successes together before handling the remaining items in input order. Keep side effects idempotent because an interrupted settlement can leave jobs for recovery.

With the `anyhow` feature, pass ordered `anyhow::Result<()>` items directly to `Err(oxana::BatchResults::from_anyhow(results).into())`. Converting each `anyhow::Error` to `BoxError` yourself with `.into()` can hide `Terminal` and `Snooze`.

Each failed item gets its own failure report. A batch with any failure counts as one failed execution. Otherwise it counts as one successful execution if any item succeeded. An entirely snoozed batch contributes only to runtime and queue processed totals. If Redis interrupts per-item settlement, metrics include only confirmed outcomes. Tracing records the handler result before settlement.

Run the example with `REDIS_URL` set using `cargo run -p oxana --example batch_results`.

Execution is unlimited by default. Set `timeout_ms`, use `timeout = Self::timeout` with a method returning `Option<Duration>`, or implement `Worker::timeout` manually to limit each attempt, excluding batch collection. To disable the timeout, set `timeout_ms = 0` or return `None` or `Some(Duration::ZERO)`. On timeout, Oxana drops the worker future and applies the usual retry policy. Blocking code and separately spawned tasks can continue past the limit.

#### Latest-start deadlines

Use `#[oxana(expires_after_ms = 300_000)]` on a job to give it five minutes from initial enqueue, including any scheduling delay. For an absolute deadline, use the following hook instead. Returning `None` leaves that job unrestricted.

```rust
#[derive(serde::Serialize, serde::Deserialize, oxana::Job)]
#[oxana(deadline = Self::deadline)]
struct DeliverOffer {
    valid_until: Option<chrono::DateTime<chrono::Utc>>,
}

impl DeliverOffer {
    fn deadline(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.valid_until
    }
}
```

Manual `Job` implementations can override either `expires_after(&self) -> Option<Duration>` or `deadline(&self) -> Option<DateTime<Utc>>`. Oxana stores the result once in `JobMeta.deadline_at` as UTC Unix microseconds. The initial start must be strictly before the deadline. An impossible schedule returns `OxanaError::InvalidDeadline`, including for bulk submissions and the enqueue recorder. Cron builds occurrences ahead of time, so allow for `cron_lookahead` or the scheduler will skip occurrences outside the window.

Workers check the deadline before each attempt, including after batch collection and during `drain`. Expired items are removed before the handler receives its batch. Supply `BatchResults` only for the items received. A running handler can finish after the deadline. Retries, snoozes and crash recovery keep the original deadline. A successful unique replacement uses the incoming deadline, while a skipped submission keeps the stored one.

If the next start would be at or after the deadline, Oxana acknowledges the job without a dead letter or a failure report for expiry. Actual attempts still count, including failures and panics. The `expired` counters and `oxana_jobs_expired_total` track expiry separately. A job that expires before dispatch does not increase `processed` or count toward `exit_when_processed`.

Expiry is checked lazily. Pending jobs can remain visible and hold their unique IDs until claimed. The separate seven-day ready-job retention rule still applies. Individual and bulk revive skip expired dead jobs, preserving their payloads and errors on the dead list. **Upgrade workers before enabling deadlines on producers.** Older payloads have no deadline. Older workers can ignore the field and drop it when rewriting a payload.

#### Ending or postponing a job from the worker

Two marker errors let a worker override the retry policy for one run. Return them directly (with `BoxError`) or as the `source` of your own error type; Oxana checks the whole source chain.

- `oxana::Terminal(reason)` sends the job straight to the dead queue on this run, whatever `max_retries` says, with the formatted error (including `reason`) stored on the job.
- `oxana::Snooze(duration)` schedules the same job (same id, same retry count, saved state kept) to run again after `duration`, without spending a retry and without reporting a failure.

```rust
async fn process(&self, job: SendMessage, _ctx: &oxana::JobContext) -> Result<(), oxana::BoxError> {
    if !job.recipient_is_valid() {
        return Err(oxana::Terminal("invalid recipient".into()).into());
    }
    if !self.connected().await {
        return Err(oxana::Snooze(std::time::Duration::from_secs(30)).into());
    }
    Ok(())
}
```

Return either marker as the batch error to apply it to all jobs, or inside `BatchResults` to apply it to one job.

Snoozes count toward runtime and queue `processed` totals, but not toward `succeeded`, `failed`, or completed-worker metrics. Consequently, queue `processed` can exceed `succeeded + failed`. `drain()` also reschedules snoozed jobs and counts them only in `DrainStats::processed`; it does not run scheduled jobs, even when the snooze duration is zero.

The runnable [Terminal and Snooze example](https://github.com/pragmaplatform/oxana/blob/main/oxana/examples/terminal_and_snooze.rs) demonstrates a permanent failure and a one-second snooze that preserves saved state and the retry count:

```sh
REDIS_URL=redis://127.0.0.1:6379 cargo run -p oxana --example terminal_and_snooze
```

#### Cancelling a claimed job

`storage.cancel_job(&id).await?` returns `true` when it records a request for a claimed job. It returns `false` for missing or finished jobs and for pending jobs. Use `delete_job` to remove queued, scheduled or retrying jobs.

Workers can check `ctx.is_cancelled()` between steps or await `ctx.cancelled()` in `tokio::select!`. The next heartbeat delivers the request (every 500 ms by default). Stop at a safe point and return `Ok(())`.

A cancellation request does not interrupt the handler. Any configured execution timeout still applies. Once a request is recorded, Oxana removes the job when the attempt ends or the claim is recovered, even if the attempt fails or times out. It skips retries and rescheduling for that job. Metrics and failure reports still reflect the attempt result. Other jobs in a batch keep that result.

Upgrade all workers before relying on cancellation. Version 2.9 workers ignore requests.

### Queues

Queues are the channels through which jobs flow. Use the `#[derive(oxana::Queue)]` macro or implement the `Queue` trait manually. Static queues do not need `Serialize`; dynamic queues need serializable fields so Oxana can derive each runtime queue key.

Queues can be:

- **Static**: Defined at compile time with a fixed key
- **Dynamic**: Created at runtime with each instance being a separate queue (requires struct fields)

For custom dynamic queues, implement `Queue::key(&self) -> Result<String, oxana::OxanaError>` and return a key of the form `prefix#instance`. Derived queues propagate serialization errors. Oxana also discovers legacy `prefix-instance` keys without a `#`. Exact static registrations take precedence, followed by the longest matching dynamic prefix.

Queue attributes:

- `#[oxana(key = "my_queue")]` - Set static queue key
- `#[oxana(groups(Notifications, Background))]` - Join one or more typed queue groups
- `#[oxana(prefix = "dynamic")]` - Set prefix for dynamic queues
- `#[oxana(concurrency = 2)]` - Set a fixed concurrency limit
- `#[oxana(concurrency = Dynamic(2))]` - Set a runtime-adjustable concurrency limit with default `2`
- `#[oxana(throttle(window_ms = 2000, limit = 5))]` - Configure throttling
- `#[oxana(discovery_interval_ms = 250)]` - Set the delay between discovery passes for new and retired dynamic queues (default 500 ms)

### Component Registry

With the `registry` feature enabled, macros register components with their selected registry. Use `#[derive(oxana::Registry)]` to define the registry and `storage.runtime(ctx).register::<ComponentRegistry>()` to add its components to a typed runtime. Without this feature, register queues and workers explicitly with `.queue::<MyQueue>()` and `.worker::<MyWorker>()`.

### Storage

`Storage` provides the interface for job persistence - enqueueing, scheduling, state management, and queue monitoring.

Build it with `Storage::from_env()` or `Storage::builder().build_from_env()`, which read the `REDIS_URL` environment variable.
Set `REDIS_STATS_URL` to store counters and metrics in a separate Redis instance; when it is not set, stats use `REDIS_URL`.
Call `storage.runtime(ctx)` to create a typed worker runtime, register queues and workers on that runtime, then call `runtime.run().await`.

Use `enqueue` for immediate work, `enqueue_in(queue, job, Duration::from_millis(500))` or `enqueue_at` for delayed work, and `enqueue_list` for bulk enqueueing.

Each attempt returns `EnqueueOutcome::Enqueued(id)`, `Replaced(id)`, or `Skipped(id)`. Call `.into_id()` when you only need the ID. Bulk results follow input order. Once a worker claims a job, even `Replace` skips the duplicate. Storage failures return an error.

Monitor a typed queue or pass its exact key to `enqueued_count`, `latency_ms`, `list_queue_jobs`, or `queue_config`, for example `storage.enqueued_count("tenant#42").await?`. With a string key, `queue_config` returns the stored values. A typed queue also applies its configured concurrency.

The runtime periodically removes ready jobs older than seven days, measured from the later of creation and scheduled time. It skips claimed jobs and jobs awaiting a scheduled run or retry.
Dead jobs have a separate retention limit of 1,000 per namespace by default.
Set `StorageBuilder::dead_job_limit` consistently across consumers. Pass `None` to keep all dead jobs until you remove or revive them.

### Testing job producers without Redis

Accept `&impl Enqueue` in a function or store an `E: Enqueue` in a service. Pass `Storage` in production and `oxana::testing::EnqueueRecorder` in tests. The generic methods use static dispatch and cannot be called through `dyn Enqueue`.

`#[oxana::worker]` requires a non-generic impl. Keep the worker concrete and call a generic helper like `signup` from its handler.

```rust
use oxana::{Enqueue, OxanaError, testing::EnqueueRecorder};
use serde::{Deserialize, Serialize};

#[derive(oxana::Queue)]
#[oxana(key = "mail", concurrency = 2, registry = None)]
struct Mail;

#[derive(Debug, PartialEq, Serialize, Deserialize, oxana::Job)]
struct Welcome { user_id: u64 }

async fn signup(jobs: &impl Enqueue, user_id: u64) -> Result<(), OxanaError> {
    jobs.enqueue(Mail, Welcome { user_id }).await?;
    Ok(())
}

#[tokio::test]
async fn queues_welcome_email() -> Result<(), OxanaError> {
    let recorder = EnqueueRecorder::default();
    signup(&recorder, 42).await?;
    assert_eq!(recorder.count::<Welcome>(), 1);
    assert_eq!(recorder.jobs::<Welcome>()?, [Welcome { user_id: 42 }]);
    assert_eq!(recorder.envelopes()[0].queue, "mail");
    Ok(())
}
```

Clones share a log. `jobs::<T>()` decodes JSON payloads in submission order across all queues. `count::<T>()` works even for jobs that only implement serialization. Both match the exact Rust type. Use `envelopes()` to inspect queue keys, IDs and timestamps.

The recorder logs `enqueue`, `enqueue_in`, `enqueue_at` and `enqueue_list` immediately. It returns `Enqueued` for every successful submission, including repeated unique IDs. Use Redis integration tests for conflict outcomes and scheduling behavior.

Run the generic service example without Oxana macros or Redis with `cargo run -p oxana --no-default-features --example enqueue_recorder`.

### Redis Connection Retries

Claimed-job start, acknowledgment, retry, and dead-letter transitions retry
transient connection-acquisition failures by default. The total checkout budget
is two seconds or twice the longest configured pool timeout, whichever is
greater. It includes the first attempt and backoff; unset pool timeouts do not
extend it. Backoff starts at 100 ms and doubles up to one second, with each delay
randomly selected between half and all of that ceiling.

Override the policy when needed:

```rust
use std::time::Duration;
use oxana::{PoolRetryConfig, Storage};

let storage = Storage::builder()
    .claimed_connection_retries(Some(PoolRetryConfig {
        retry_window: Some(Duration::from_secs(5)),
        initial_backoff: Duration::from_millis(100),
        max_backoff: Duration::from_secs(1),
    }))
    .build_from_env()?;
```

`PoolRetryConfig::retry_window: None` keeps the automatic timeout-derived budget.
`claimed_connection_retries(None)` disables this policy and uses the pool's own
checkout deadlines. The policy also applies to supplied primary pools and new
runtime/drain process identities. It does not apply to heartbeats, enqueueing,
statistics, or other ordinary pool access. Commands already sent are never
replayed, and job retry counts are unaffected by acquiring a connection.

Claims and execution slots remain occupied while waiting. Larger windows delay
shutdown after a persistent acquisition failure. Execution remains at least once.

### Context

Application context and job context have separate roles. Pass shared application resources, such as database pools and configuration, to `storage.runtime(app_context)`.

For a stateless worker, declare a unit or empty braced struct and use `#[oxana::worker]`. For shared state, declare a `ctx: oxana::Ctx<App>` field and use `#[oxana::worker(context = App)]`. The runtime stores one `App: Send + Sync + 'static`. Each worker gets a cloned handle that dereferences to `App`, so `self.ctx.pool` works without a cast. The application state does not need to implement `Clone`.

Use `#[oxana::worker(context = App, ctx = state)]` to name the field `state`. For additional fields, set `from_context = false` and implement `FromContext<App>` yourself. Its constructor receives `&oxana::Ctx<App>`. To share an existing `Arc<App>` with workers, use `storage.runtime_with_ctx(oxana::Ctx::from_arc(arc))`. Cloning a handle shares the same allocation. Debug formatting omits the application state.

In `process`, add `ctx: &oxana::JobContext` after the job argument when you need job metadata or persistent state. In `process_batch`, use each `BatchItem.ctx` for that job's state and cancellation.

For unit tests, create a context with `oxana::JobContext::for_test(oxana::JobMeta::new("one".into(), 0))`. Each context stores updates in memory. Clone the context before passing it into a batch to inspect progress afterward.

Use `ctx.state.get::<T>()?` to read the snapshot taken at the start of the attempt.
It does no I/O and stays unchanged after `ctx.state.update(value).await?`.
Read the latest state from Redis with `ctx.state.load::<T>().await?` or
`ctx.state.progress().await?`. This is useful for resumable jobs
that need to continue from the last completed item after a retry. Jobs resume
state by default; use `#[oxana(resume = false)]` to clear prior-attempt state
before each retry.

For long-running jobs, use `ctx.state.update_progress(...)` to store progress in a
structured format. The web dashboard renders a progress bar when `total` is set:

```rust
ctx.state
    .update_progress((cursor, total, Some("importing users".to_string())))
    .await?;
```

`update_progress` accepts a cursor value, `(cursor, total)`, or
`(cursor, total, note)`. Cursor-only state remains useful for resumable jobs and is
shown as normal state in the dashboard. `ctx.state.progress().await?` reloads the
latest stored progress for the current job.

### Runtime Configuration

Runtime configuration is done on the typed runtime builder, which allows you to:

- Automatically register queues and workers via the component registry
- Set up graceful shutdown
- Configure exit conditions and runtime timing/backoff knobs
- Customize how worker errors are stored on retry and dead jobs

#### Throughput and idle pickup

By default, an unthrottled dispatcher claims one job per fetch and waits 1 second after an empty poll. With the default pool, that costs about 3 Redis commands per second per process for each dispatcher polling an empty queue. Static queues keep their dispatchers.

**Dynamic queues** keep polling and refreshing settings for a 30-second grace period by default. The first successful discovery pass that finds no ready list and no outstanding local work starts the clock. A ready list or a local job resets it, even if the job starts and finishes between scans. The first eligible pass at or after expiry retires the dispatcher and configuration watcher. Failed scans never retire queues.

Set the grace once for all dynamic queues in a runtime with `storage.runtime(ctx).dynamic_queue_idle_grace(Duration::from_secs(5))`. The same setting is available as `dynamic_queue_idle_grace` in files and `OXANA_RUNTIME_DYNAMIC_QUEUE_IDLE_GRACE` with `.with_env()?`. A longer grace lets bursts reuse the same dispatcher. A shorter grace reduces Redis traffic when many queues drain. Use `Duration::ZERO` or `0s` to retire on the first eligible pass.

**Upgrade all workers that read shared settings first.** Older versions such as 3.0.0-beta.5 reject the new environment variable and file key at startup. Add them only after the rollout.

For sub-second polling on busy queues of short, idempotent jobs with recovery enabled, use the throughput preset.

```rust
let runtime = storage
    .runtime(ctx)
    .register::<Components>()
    .high_throughput();
```

The preset shortens the empty poll delay to 100 ms (about 30 Redis commands/s per polling unthrottled dispatcher) and gradually increases fetches to 32 jobs as capacity allows. Throttled queues still claim singly. Larger fetches can give one process more of a burst and hold more payloads in memory.

**New and retired dynamic queues** wait for discovery, including when a retry or scheduled job becomes ready. During grace, returning jobs use the existing dispatcher’s polling interval. Allow for `QueueConfig::discovery_interval` (500 ms by default) plus Redis scan and queue setup time. Neither `.high_throughput()` nor `.idle_poll_interval(...)` shortens discovery. For tight latest-start deadlines, account for this delay or tune the discovery interval. More frequent scans increase Redis work.

Shutdown drains running handlers. Unstarted claims can wait for recovery after a deploy or crash. **With `resurrect = false`, even unstarted claims can be discarded.** In that case prefer single claims. For faster polling alone, use `.idle_poll_interval(std::time::Duration::from_millis(100))`. For larger fetches alone, use `.prefetch_limit(32)`. Either setter can also follow `.high_throughput()` to override that setting. Use `.redis_error_backoff(duration)` to control the wait after a tolerated Redis failure.

#### Queue Selection

To run only selected queues while keeping every queue and worker registered,
call `only_queue` once for each queue to process:

```rust
let runtime = storage
    .runtime(ctx)
    .register::<Components>()
    .only_queue::<PriorityQueue>()
    .only_queue::<EmailQueue>();

runtime.run().await?;
```

Selecting a dynamic queue processes all of its discovered subqueues. Cron jobs
for unselected queues are not scheduled.

To run every registered queue except specific ones, call `except_queue` once
for each queue to exclude:

```rust
let runtime = storage
    .runtime(ctx)
    .register::<Components>()
    .except_queue::<LowPriorityQueue>()
    .except_queue::<MaintenanceQueue>();

runtime.run().await?;
```

Excluding a dynamic queue excludes all of its discovered subqueues. Cron jobs
for excluded queues are not scheduled.

#### Typed queue groups

Use marker structs to run the same application on instances with different workloads. Each queue can belong to several groups. For example, an interactive instance can process email while a background instance handles digests.

```rust
#[derive(oxana::QueueGroup)]
struct Notifications;

#[derive(oxana::QueueGroup)]
struct Background;

#[derive(oxana::Queue)]
#[oxana(registry = None, groups(Notifications))]
struct Email;

#[derive(oxana::Queue)]
#[oxana(registry = None, groups(Notifications, Background))]
struct Digest;

let interactive = storage.runtime(ctx)
    .queue::<Email>()
    .queue::<Digest>()
    .worker::<MailWorker>()
    .only_group::<Notifications>()
    .except_group::<Background>();
```

- `only_group` and `only_queue` combine their selections. Without either, the instance starts with every registered queue. `except_group` and `except_queue` always take precedence. If exclusions remove every selected queue, the instance stays running without processing jobs.
- `run()` resolves groups after registration, including registry and implicit cron queues. A selected or excluded group with no registered queues returns `OxanaError::ConfigError`.
- Dynamic subqueues follow their parent. The instance only schedules cron jobs for included queues. `catalog()` still lists all registrations, and explicit `drain(queue)` calls are independent of these filters.

For manual configuration, use `impl oxana::QueueGroup for Background { const NAME: &'static str = "background"; }` and `QueueConfig::as_static("digest").group::<Background>()`. Groups need no separate registration. Run the [two-instance example](https://github.com/pragmaplatform/oxana/blob/main/oxana/examples/queue_groups.rs) with `REDIS_URL=redis://127.0.0.1/ cargo run -p oxana --example queue_groups`.

`Storage` remains the enqueueing and monitoring handle; `RuntimeBuilder<C>` is the worker setup and execution handle for app context type `C`.

#### Environment and file configuration

Opt in separately on each builder. A producer can read just the storage settings. `Storage::from_env()` and `build_from_env()` alone still read only `REDIS_URL` and optional `REDIS_STATS_URL`. Keep credentials in those variables, outside the serializable configs.

```rust
let storage = oxana::Storage::builder().with_env()?.build_from_env()?;
storage.runtime(ctx)
    .register::<Components>()
    .with_env()?
    .run()
    .await?;
```

Try the [environment example](https://github.com/pragmaplatform/oxana/blob/main/oxana/examples/env_config.rs) against a local Redis instance. Seed the queues once, then run each worker command in a separate terminal with the same Redis URL.

```sh
export REDIS_URL=redis://127.0.0.1/
cargo run -p oxana --example env_config -- seed
OXANA_RUNTIME_ONLY_GROUPS=mail cargo run -p oxana --example env_config
OXANA_RUNTIME_ONLY_GROUPS=heavy_processing cargo run -p oxana --example env_config
```

`#[derive(oxana::QueueGroup)]` converts `HeavyProcessing` to `heavy_processing`. Pin a stable name with `#[oxana(name = "mail")]` so a Rust rename does not change your deployment. Names are case-sensitive. If two marker types share a name, selecting that name fails. Typed selectors still distinguish the types.

Both builders accept `with_config(config)?`, `with_env()?` and `with_env_prefix("BILLING_")?`. A custom prefix replaces `OXANA_`, giving `BILLING_STORAGE_*` and `BILLING_RUNTIME_*` with no fallback. It leaves Redis URL variables unchanged. Oxana reads the process environment directly and does not load dotenv files. Unknown settings under the selected section fail validation, except Kubernetes service-link variables.

Use `StorageConfig` and `RuntimeConfig` with Serde or construct them with `Default::default()` and assign fields. Both also expose `from_env()` and `from_env_prefix(prefix)`. File keys use lowercase snake case without the prefix. Unknown fields are rejected.

```rust
let settings: oxana::RuntimeConfig = serde_json::from_str(
    r#"{"only_groups":["mail"], "shutdown_timeout":"2m"}"#
)?;
let runtime = storage.runtime(ctx)
    .with_config(settings)?
    .with_env()?
    .prefetch_limit(4);
```

**Order matters.** Later settings override supplied fields and leave omitted fields alone. A layer that specifies either `only_*` list replaces **all** earlier inclusions, including typed ones. The same applies independently to `except_*`. For example, `OXANA_RUNTIME_ONLY_QUEUES=reports` replaces the file's `mail` group above. Within a layer, queues and groups combine. Later typed calls add to the selection. Place mandatory exclusions after the last overlay. Exclusions always win.

Use comma-separated names in the environment and arrays in files. Environment lists trim whitespace and remove duplicates. Empty lists and empty items are errors. Queue names identify static keys or dynamic prefixes. Select `tenant` for all its children. Use a typed selector if a static key and a dynamic prefix coincide. Use a file or typed selector for keys containing commas. `run()` checks names after all registrations and logs the selected queues at info level.

| Runtime variable | Default |
| --- | --- |
| `OXANA_RUNTIME_ONLY_GROUPS`, `OXANA_RUNTIME_ONLY_QUEUES` | All registered queues |
| `OXANA_RUNTIME_EXCEPT_GROUPS`, `OXANA_RUNTIME_EXCEPT_QUEUES` | No exclusions |
| `OXANA_RUNTIME_PREFETCH_LIMIT` | `1` (range 1–32) |
| `OXANA_RUNTIME_IDLE_POLL_INTERVAL` | `1s` |
| `OXANA_RUNTIME_DYNAMIC_QUEUE_IDLE_GRACE` | `30s` |
| `OXANA_RUNTIME_THROTTLED_QUEUE_FALLBACK_WAIT` | `100ms` |
| `OXANA_RUNTIME_RETRY_POLL_INTERVAL`, `OXANA_RUNTIME_SCHEDULE_POLL_INTERVAL` | `300ms` each |
| `OXANA_RUNTIME_SHUTDOWN_TIMEOUT` | `180s` |
| `OXANA_RUNTIME_HEARTBEAT_INTERVAL` | `500ms` |
| `OXANA_RUNTIME_DEAD_PROCESS_THRESHOLD` | `5s` |
| `OXANA_RUNTIME_RESURRECT_SCAN_INTERVAL` | `2s` |
| `OXANA_RUNTIME_REDIS_FAILURE_TOLERANCE` | `30` |
| `OXANA_RUNTIME_REDIS_ERROR_BACKOFF` | `1s` |
| `OXANA_RUNTIME_CRON_INITIAL_OFFSET` | `3s` |
| `OXANA_RUNTIME_CRON_LOOKAHEAD` | `30s` |
| `OXANA_RUNTIME_CRON_TICK_INTERVAL` | `1s` |

| Storage variable | Default |
| --- | --- |
| `OXANA_STORAGE_NAMESPACE` | Existing Redis namespace (`oxanus`) |
| `OXANA_STORAGE_MAX_POOL_SIZE` | `50` (range 1–65,535) |
| `OXANA_STORAGE_POOL_TIMEOUT` | `300ms` for wait, create and recycle |
| `OXANA_STORAGE_REDIS_RESPONSE_TIMEOUT` | `60s` |
| `OXANA_STORAGE_DEAD_JOB_LIMIT` | `1000` |

Durations require units, including `0s`. Use positive durations except for dynamic queue idle grace, cron initial offset, cron lookahead and shutdown timeout. A shutdown timeout of `0s` sets an immediate deadline. Use `unlimited` for no shutdown deadline or no dead-job retention cap (`Limit::Unlimited` in Rust). Otherwise the retention limit must be positive. Pool settings only affect pools Oxana creates.

**Keep fleet settings consistent.** Use the same namespace on producers, workers and monitoring processes. Coordinate the retention limit, heartbeat interval and dead-process threshold across workers. `run()` rejects a threshold at or below the local heartbeat interval. Leave enough margin for every peer or running jobs may be recovered prematurely and executed twice.

#### Shutdown

The default shutdown listener handles SIGTERM/SIGINT on Unix and Ctrl+C on Windows. Shutdown stops fetching new work and lets workers drain. A shared 180-second deadline covers workers, background tasks, and process deregistration. Use `.shutdown_timeout(duration)` to change it or `.disable_shutdown_timeout()` to wait indefinitely.

At the deadline, unfinished asynchronous tasks are cancelled and interrupted jobs remain eligible for recovery unless resurrection is disabled for their job type. `run()` returns `OxanaError::ShutdownTimeout` after an ordinary shutdown signal, or preserves the initiating error if a runtime failure triggered shutdown.

### Error and Panic Reporting

Library operations return `OxanaError`. The worker macro infers `E` from `Result<T, E>`, including aliases such as `std::io::Result<()>`. Use `error = oxana::BoxError` to convert compatible handler errors through `Into`. The runtime discards successful values. Direct calls to the handler retain them. Worker errors must satisfy `Into<oxana::BoxError> + Send + Sync + 'static`. The `BoxError` alias is `Box<dyn std::error::Error + Send + Sync + 'static>`.

Workers can return `anyhow::Result<()>`. Enable Oxana's `anyhow` feature for `Terminal`, `Snooze`, and concrete error downcasts. Oxana then preserves the original error type when boxing an `anyhow::Error`, dropping the backtrace captured by anyhow.

Worker errors use their `Debug` representation by default so error types that capture backtraces
can include them in the dashboard. Applications can override the stored representation when needed:

```rust
let runtime = storage
    .runtime(ctx)
    .error_formatter(|error| error.to_string());
```

The default `sentry` feature reports returned worker errors. Enable `sentry-panic` to also report worker panics. Panic catching, failure storage, retries, and custom `failure_reporter` callbacks work with either setting and with Sentry disabled.

With the `sentry` feature enabled, returned worker errors are reported once by default with isolated
`oxana.*` tags and an `oxana` context containing job IDs, queue/job/worker names, batch size, and
per-job arguments and retry state. To customize events for returned errors while retaining this
metadata and worker scope, use `sentry_error_event_builder`:

```rust
let runtime = storage.runtime(ctx).sentry_error_event_builder(|error| {
    match error.downcast_ref::<ApplicationError>() {
        Some(error) => error.sentry_event(),
        None => sentry_core::event_from_error(error),
    }
});
```

Return an event without capturing it; Oxana submits it once. The default builder uses
`sentry_core::event_from_error`, which formats errors with `Debug`. Applications avoiding native
backtrace resolution should build events from safe messages and recorded locations, and also use
safe `Debug` output or an `error_formatter` for the dashboard. The event builder runs only for
returned errors when a Sentry client is active.

Applications that need to replace all reporting, including panic reporting, can instead use
`failure_reporter`. It takes precedence over `sentry_error_event_builder`:

```rust
let runtime = storage.runtime(ctx).failure_reporter(|report| {
    match report.failure {
        oxana::WorkerFailure::Error(error) => {
            // Downcast to your application's worker error and call a richer
            // integration, such as sentry_anyhow::capture_anyhow(...).
            report_application_error(error, report.metadata);
        }
        oxana::WorkerFailure::Panic { message } => {
            report_application_panic(message, report.metadata);
        }
        _ => {}
    }
});
```

The callback receives panic failures exactly once per execution (including an entire failed
batch), regardless of Sentry features. `sentry_error_event_builder` never runs for panics.

Applications own their global Sentry panic hook. Oxana neither installs one nor enables the
application's Sentry panic integration. With `sentry`, Oxana suppresses automatic hook events
and other events emitted during unwinding on its isolated worker hub. Without `sentry-panic`,
these events are discarded without retaining a panic-event buffer. With `sentry-panic`, Oxana
retains the first hook event and reports it after the catch, preserving its stacktrace and
breadcrumbs and attaching job/retry metadata with the handled `oxana.worker_panic` mechanism.
If there is no hook event, Oxana builds a fallback event. A custom reporter always replaces
built-in reporting and discards any retained event. Panics outside the worker scope are unaffected.

Cargo features are additive: check `cargo tree -e features -i oxana` in the application to ensure
no dependency enables `oxana/sentry-panic`. `oxana-web` and `oxana-mcp` use Oxana's defaults,
which do not enable panic reporting.

Serialized job arguments are included in failure metadata and default Sentry events. Arguments can
contain sensitive application data; custom reporters receive the metadata without Oxana attaching
it automatically, allowing them to redact or omit arguments before capture.

Backtraces must be enabled before the process starts (for example with `RUST_BACKTRACE=1`) and
captured by the application's error type. Diagnostic output may contain sensitive details, so only
enable backtraces where access to stored job errors is appropriately restricted.

### Prometheus Metrics

Enable the `prometheus` feature to expose metrics:

```rust
let metrics = storage.metrics().await?;
let output = metrics.encode_to_string()?;
// Serve `output` on your metrics endpoint
```

## License

Oxana is licensed under the MIT License.
