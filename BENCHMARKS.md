# Queue benchmarks

Use a disposable local Redis 8.10.1 with persistence off, Rust stable, Python 3.9+ and Docker. No PostgreSQL is involved. From the repository root on Linux, run

```sh
docker run --rm -d --name oxana-bench --network host redis@sha256:298e5b3bc566bade82f46ad5511777a4a07a294097ce16ada2f6a42be5239df5 \
  redis-server --bind 127.0.0.1 --port 46182 --save '' --appendonly no
export REDIS_URL=redis://127.0.0.1:46182/0
unset REDIS_STATS_URL
docker exec oxana-bench redis-cli -p 46182 ping
mkdir -p .bench-results
python3 scripts/queue_bench.py run > .bench-results/defaults.json
python3 scripts/queue_bench.py run --high-throughput > .bench-results/preset.json
python3 scripts/queue_bench.py compare .bench-results/defaults.json .bench-results/preset.json
docker stop oxana-bench
```

Wait for PONG before running. To measure a code change, run the same profile before and after the change, save each run to a separate file and pass both paths to `compare`. Keep the benchmark code and Redis instance the same. To compare profiles, use the same release binary for both runs. Every case uses a fresh namespace and leaves some metadata behind. Use the same quiet machine, CPU affinity, Redis version and Rust toolchain for both runs. The runner builds the locked release example, runs three rounds, and records raw samples. If producer-only results vary widely, add `--enqueue-cpu N` to both `run` commands to pin single and batch enqueue to an available CPU with `taskset`. The JSON records the profile, HEAD and a SHA-256 digest of the executable so two uncommitted builds can be distinguished. Compare reports median [min, max] and percentage change in the metric. Higher rates and lower latency are better.

## Profiles

The default profile uses one claim per fetch and a 1 s delay after an empty poll. `--high-throughput` applies `storage.runtime(ctx).high_throughput()` during both warmup and measurement. Producer-only cases do not use a runtime and serve as controls.

- **Polling** switches to 100 ms. Each unthrottled dispatcher polling an empty queue goes from about 1 to 10 polls/s per process. With the default pool, UNWATCH, PING and LMOVE total about 3 versus 30 commands/s, excluding background tasks.
- **Prefetch** grows from one to at most 32 claims per fetch using available queue permits. Busy queues pipeline LMOVE and read payloads with HMGET. Throttled queues still claim singly. More payloads can be buffered up to queue concurrency, and one process can take more of a burst.
- **Recovery** still uses the processing list. Shutdown drains running handlers, but unstarted claims may wait for a recovery scan. After a crash, allow for heartbeat expiry (5 s by default), the next scan (every 2 s) and queue delay. Side effects can repeat after a crash before acknowledgment. With `resurrect = false`, even unstarted claims may be discarded on shutdown or crash.

Use the preset for short, idempotent jobs with recovery enabled. Set `.prefetch_limit(32)` alone to keep the 1 s poll or `.idle_poll_interval(Duration::from_millis(100))` alone for faster polling with single claims. Either setter can override the preset when called after it.

These benchmarks use a static queue. For dynamic queues, measure idle traffic both during and after `RuntimeBuilder::dynamic_queue_idle_grace` (30 seconds by default). Polling and configuration refresh continue during grace. The first successful discovery pass with no ready list or outstanding local work starts the clock. Ready or locally processed work resets it. Set `.dynamic_queue_idle_grace(Duration::ZERO)` to retire all dynamic queues in the runtime on their first eligible pass.

A new or retired child can wait for `QueueConfig::discovery_interval` (500 ms by default) plus Redis scan and setup time. Include that delay when sizing latest-start deadlines, even with `.high_throughput()`. The preset leaves discovery and idle grace unchanged.

## Cases

Each sample uses one process with four Tokio runtime threads, one static queue, one producer and the default pool of 50. It warms up 1,000 jobs on the same storage before timing. Jobs carry one integer and use ordinary non-unique enqueue. Cases are independent.

- **single / batch** measures 20,000 individual jobs or 200,000 in lists of 100 without a consumer. Queue verification and cleanup are outside the timer.
- **work** measures 30,000 no-ops at queue concurrency 1, 2, 5, 10, 20, 50 and 100. Preload the entire queue in lists of 100 before timing runtime startup through all acknowledgments and shutdown. A full backlog keeps idle polling out of the measured work.
- **target_100k** uses the same timing with 100,000 jobs at concurrency 100. The goal is a median of at least 100,000 successful jobs/s with one handler invocation per job.
- **batch_worker** is a separate 100,000-job comparison at concurrency 100 using the public batch worker API with up to 50 jobs per invocation and a 10 ms batch timeout.
- **end_to_end** includes enqueue time for 30,000 individual jobs at concurrency 100. The producer adds 100 jobs before starting the runtime, then enqueues the rest in lists of 100 alongside the worker. If the consumer catches up, the selected poll delay can affect this case.
- **latency** warms up with busy no-ops, starts a new idle runtime at concurrency 10, then sends 1,980 jobs at 200/s starting 100 ms later. It measures monotonic elapsed time from just before enqueue to handler entry and reports nearest-rank p50, p95 and p99 in milliseconds. This tests the selected polling interval. The stream spans roughly 10 default polling intervals or 99 intervals of 100 ms. Arrival phase matters.

The existing Divan concurrency benchmark preloads jobs and includes a Tokio sleep even in its 0 ms case. Its timings have different boundaries.

## Historical reference results

Intel Core i9-13900 (24 cores, 32 threads), 62.5 GiB RAM, Rust 1.100.1, Redis 8.10.1 over loopback. Redis ran on CPU 2 and the benchmark on CPUs 4, 6, 8, 10 and 12. Producer-only cases used `--enqueue-cpu 12`. The two profiles ran sequentially on the same release binary on a shared host. Each cell shows the median of three runs [min, max]. Rates are jobs/s and pickup latencies are in ms.

These runs predate the change to a 1 s default. The former default profile (v3) used a 10 s delay throughout. Main (v2, `bd9a8a7`) used 100 ms for throughput and 10 s for latency. Use fresh runs of the same suite for code comparisons.

| Scenario | Main (v2) | Former defaults (10 s) | High throughput |
|---|---:|---:|---:|
| single | 36,188 | 35,672 [33,053, 35,990] | 35,106 [34,628, 36,484] |
| batch | 794,041 | 775,821 [726,560, 776,368] | 756,573 [747,313, 781,968] |
| work/1 | 9,891 | 10,212 [10,172, 10,235] | 10,244 [10,142, 10,268] |
| work/2 | 18,549 | 18,487 [18,355, 18,690] | 18,760 [18,589, 18,823] |
| work/5 | 25,484 | 25,613 [25,036, 25,864] | 30,621 [26,920, 30,834] |
| work/10 | 24,735 | 25,822 [25,424, 25,983] | 45,308 [38,579, 45,407] |
| work/20 | 24,733 | 25,246 [22,167, 25,433] | 48,690 [43,264, 48,771] |
| work/50 | 23,891 | 22,331 [20,248, 24,540] | 50,729 [46,416, 56,025] |
| work/100 | 22,630 | 21,413 [19,892, 25,614] | 54,087 [49,015, 59,444] |
| target_100k | 22,562 | 22,647 [20,466, 23,841] | 53,803 [47,379, 56,035] |
| batch_worker | 34,198 | 33,727 [29,256, 35,138] | 203,711 [199,805, 206,045] |
| end_to_end | 22,330 | 22,471 [20,313, 22,894] | 53,025 [51,185, 53,382] |
| latency/p50 (ms) | 4,996.7 | 4,987.4 [4,986.9, 5,007.0] | 50.8 [50.6, 51.0] |
| latency/p95 (ms) | 9,419.2 | 9,409.5 [9,409.4, 9,424.4] | 96.5 [96.4, 96.7] |
| latency/p99 (ms) | 9,809.6 | 9,806.4 [9,806.2, 9,810.2] | 100.6 [100.6, 100.7] |

The preset reached 53,803 jobs/s with individual handlers. Only the batch worker passed the 100,000 jobs/s goal, reaching 203,711 jobs/s. Enqueue-only cases use the same producer in both runs. Small differences there reflect run-to-run variation.

In separate `target_100k` runs including warmup, Redis recorded 405,060 pool health checks on main and 206,176 with bounded fetch. Pipelining claims and sharing payload reads cut pool checkouts. In those runs, individual workers still wrote each job’s start and acknowledgment separately. Since [#243](https://github.com/pragmaplatform/oxana/pull/243), eligible overlapping writes on the same queue can be batched by type (starts or success acknowledgments).
