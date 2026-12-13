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

The default profile uses one claim per fetch and a 10 s idle recheck interval. `--high-throughput` applies `storage.runtime(ctx).high_throughput()` during both warmup and measurement. Producer-only cases do not use a runtime and serve as controls.

- **Idle pickup** uses one additional RESP3 connection per runtime with URL or environment storage. After an empty claim, the dispatcher releases its permit and pool connection. An `LLEN` on the shared connection sees jobs already present and registers for Redis `CLIENT TRACKING` invalidations. A list change wakes the dispatcher to acquire a fresh permit and claim normally. No producer changes or server notification settings are needed. This applies to unthrottled queues, including discovered dynamic children.
- **Rechecks** switch from 10 s to 100 ms with the preset. An idle queue costs about 0.1 or 10 LLEN commands/s respectively, excluding other runtime tasks. With caller-supplied pools or if tracking is unavailable, the same interval controls fallback polling (about 0.3 or 30 commands/s including UNWATCH, PING and LMOVE).
- **Prefetch** grows from one to at most 32 claims per fetch using available queue permits. Busy queues pipeline LMOVE and read payloads with HMGET. Throttled queues still claim singly. More payloads can be buffered up to queue concurrency, and one process can take more of a burst.
- **Recovery** still uses the processing list. Shutdown drains running handlers, but unstarted claims may wait for a recovery scan. After a crash, allow for heartbeat expiry (5 s by default), the next scan (every 2 s) and queue delay. Side effects can repeat after a crash before acknowledgment. With `resurrect = false`, even unstarted claims may be discarded on shutdown or crash.

Use the preset for short, idempotent jobs with recovery enabled. Set `.prefetch_limit(32)` alone to keep the 10 s recheck or `.dequeue_timeout(Duration::from_millis(100))` alone for faster fallback polling with single claims. Either setter can override the preset when called after it.

## Cases

Except for `idle`, each sample uses one process with four Tokio runtime threads, one static queue, one producer and the default pool of 50. It warms up 1,000 jobs on the same storage before timing. Jobs carry one integer and use ordinary non-unique enqueue. Cases are independent.

- **single / batch** measures 20,000 individual jobs or 200,000 in lists of 100 without a consumer. Queue verification and cleanup are outside the timer.
- **work** measures 30,000 no-ops at queue concurrency 1, 2, 5, 10, 20, 50 and 100. Preload the entire queue in lists of 100 before timing runtime startup through all acknowledgments and shutdown. A full backlog keeps idle polling out of the measured work.
- **target_100k** uses the same timing with 100,000 jobs at concurrency 100. The goal is a median of at least 100,000 successful jobs/s with one handler invocation per job.
- **batch_worker** is a separate 100,000-job comparison at concurrency 100 using the public batch worker API with up to 50 jobs per invocation and a 10 ms batch timeout.
- **end_to_end** includes enqueue time for 30,000 individual jobs at concurrency 100. The producer adds 100 jobs before starting the runtime, then enqueues the rest in lists of 100 alongside the worker. If the consumer catches up, idle pickup can affect this case.
- **latency** warms up with busy no-ops, starts a new idle runtime at concurrency 10, then sends 1,980 jobs at 200/s starting 100 ms later. It measures monotonic elapsed time from just before enqueue to handler entry and reports nearest-rank p50, p95 and p99 in milliseconds.
- **idle** starts 100 empty static queues in one process with an eight-connection pool. After 2 s to settle, sample Redis `INFO` over 10 s. Report server commands/s, including pool checks and periodic runtime maintenance, and the change in connected clients from before startup to the end of sampling. Exclude the observer and its sampling command. Use an isolated server with `INFO` allowed.

The existing Divan concurrency benchmark preloads jobs and includes a Tokio sleep even in its 0 ms case. Its timings have different boundaries.

## Idle pickup results (suite v4)

The baseline uses the library at `4ef6ac7`. Both versions use the same v4 benchmark harness. Both release builds ran on an Intel Core i9-13900 (24 cores, 32 threads), 62.5 GiB RAM, Rust 1.100.1, Redis 8.10.1 over loopback with persistence disabled. Redis used CPU 2 and the benchmark used CPUs 4, 6, 8, 10 and 12. The individual and batch worker rows use 12 paired runs per profile on a quiet host. Each pair ran the builds back to back on the same Redis instance, alternating which ran first (six pairs each way). The other rows retain the original three runs per build with alternating profile order. Values are median [min, max]. Connection counts were identical across repetitions for each build.

| Metric | Defaults before | Defaults after | Preset before | Preset after |
|---|---:|---:|---:|---:|
| Pickup p50 (ms) | 4,987.174 [4,986.194, 5,010.435] | 0.622 [0.619, 0.623] | 50.780 [50.681, 50.883] | 0.638 [0.634, 0.641] |
| Pickup p95 (ms) | 9,409.858 [9,408.659, 9,425.732] | 0.881 [0.860, 0.915] | 96.496 [96.223, 96.647] | 0.927 [0.921, 0.933] |
| Pickup p99 (ms) | 9,807.277 [9,806.386, 9,811.621] | 1.109 [1.014, 1.895] | 100.546 [100.392, 100.746] | 1.092 [1.070, 1.192] |
| Individual jobs/s | 23,748 [23,458, 25,512] | 23,722 [23,443, 24,605] | 48,866 [48,349, 58,928] | 48,919 [48,743, 58,708] |
| Batch worker jobs/s | 34,919 [34,317, 36,021] | 34,752 [34,209, 35,820] | 203,000 [185,675, 205,170] | 204,066 [193,153, 205,494] |
| End-to-end jobs/s | 26,390 [22,275, 27,133] | 25,369 [25,352, 25,431] | 57,926 [55,396, 57,958] | 52,718 [52,377, 52,987] |
| Idle commands/s | 367.1 [364.3, 389.3] | 348.3 [346.4, 350.3] | 3,277.6 [3,277.4, 3,279.1] | 1,328.0 [1,327.8, 1,331.8] |
| Idle connections | 8 | 9 | 8 | 9 |

The listener adds one connection across all 100 queues. Most remaining default idle traffic comes from runtime maintenance. Both profiles now wake on writes. With polling alone, the 9.9 s arrival stream covered roughly one default interval or 99 preset intervals, so arrival phase mattered. These are local enqueue-to-handler times, including Redis and scheduling overhead. Only the batch worker cleared 100,000 jobs/s.

The earlier preset dips with preloaded jobs did not reproduce. For each pair we calculated `100 × (after / before − 1)` before taking the median, so these changes can differ from the ratios of the table medians. Assuming independent pairs, the third and tenth of the 12 sorted changes give a 96% sign-test confidence interval for the median.

| Profile | Worker | Median paired change | 96% interval |
|---|---|---:|---:|
| Preset | Individual | −0.06% | −0.37% to +0.59% |
| Preset | Batch worker | +0.56% | −0.21% to +4.75% |
| Defaults | Individual | −0.04% | −1.21% to +0.72% |
| Defaults | Batch worker | −0.48% | −1.05% to +1.01% |

All four intervals include zero. Redis command counts showed at most two `CLIENT TRACKING` calls and two extra `LLEN` calls per run, including warmup. The listener starts when the backlog drains, so this workload adds no tracking command per job.

These measurements cover one runtime. An isolated write can wake every runtime watching the same list. Each losing dispatcher can issue UNWATCH, PING, LMOVE and LLEN before going idle again. Factor that extra traffic into deployments with many consumers of a sparse queue. Tracking setup must complete within the idle interval. Slow handshakes or missed notifications can leave pickup dependent on the periodic check.

## Historical throughput results (suite v3, before tracking)

Intel Core i9-13900 (24 cores, 32 threads), 62.5 GiB RAM, Rust 1.100.1, Redis 8.10.1 over loopback. Redis ran on CPU 2 and the benchmark on CPUs 4, 6, 8, 10 and 12. Producer-only cases used `--enqueue-cpu 12`. The two profiles ran sequentially on the same release binary on a shared host. Each cell shows the median of three runs [min, max]. Rates are jobs/s and pickup latencies are in ms.

The historical main column gives the median from `bd9a8a7` for context. That earlier suite (v2) used 100 ms polling for throughput and the main default of 10 s for latency. Suite v3 used each profile throughout. Use fresh runs of the same suite for code comparisons.

| Scenario | Main (v2) | Defaults | High throughput |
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

In separate `target_100k` runs including warmup, Redis recorded 405,060 pool health checks on main and 206,176 with bounded fetch. Pipelining claims and sharing payload reads cut pool checkouts, but individual workers still write a start and an acknowledgment for every job.
