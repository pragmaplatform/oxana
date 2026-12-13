//! Release benchmark driven by scripts/queue_bench.py. Use a disposable Redis.
use oxana::{JobContext, Storage};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Mutex;
use std::time::{Duration, Instant};

const BATCH: usize = 100;
static PICKUP: Mutex<Vec<u64>> = Mutex::new(Vec::new());
static CLOCK: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);

#[derive(Serialize, oxana::Queue)]
#[oxana(key = "bench", registry = None)]
struct BenchQueue;

#[derive(Serialize, Deserialize)]
struct NoopJob {
    sent_ns: u64,
}
impl oxana::Job for NoopJob {}

#[derive(Clone)]
struct State;

#[derive(oxana::Worker)]
#[oxana(context = State, error = std::io::Error, registry = None)]
struct Noop;

impl Noop {
    async fn process(&self, job: NoopJob, _: &JobContext) -> Result<(), std::io::Error> {
        if job.sent_ns != 0 {
            let elapsed = CLOCK.elapsed().as_nanos() as u64 - job.sent_ns;
            PICKUP.lock().unwrap().push(elapsed);
        }
        Ok(())
    }
}

#[derive(oxana::Worker)]
#[oxana(context = State, error = std::io::Error, registry = None, job = NoopJob,
        batch_size = 50, batch_timeout_ms = 10)]
struct BatchNoop;

impl BatchNoop {
    async fn process_batch(
        &self,
        _jobs: Vec<oxana::BatchItem<NoopJob>>,
    ) -> Result<(), std::io::Error> {
        Ok(())
    }
}

async fn batch(store: &Storage) {
    let jobs = (0..BATCH).map(|_| NoopJob { sent_ns: 0 });
    let ids = store.enqueue_list(BenchQueue, jobs).await.unwrap();
    assert_eq!(ids.len(), BATCH);
}

async fn trial(
    store: &Storage,
    case: &str,
    count: usize,
    concurrency: usize,
    high_throughput: bool,
) -> serde_json::Value {
    if matches!(case, "single" | "batch") {
        let started = Instant::now();
        if case == "single" {
            for _ in 0..count {
                store
                    .enqueue(BenchQueue, NoopJob { sent_ns: 0 })
                    .await
                    .unwrap();
            }
        } else {
            for _ in 0..count / BATCH {
                batch(store).await;
            }
        }
        let seconds = started.elapsed().as_secs_f64();
        assert_eq!(store.enqueued_count(BenchQueue).await.unwrap(), count);
        store.wipe_queue(BenchQueue).await.unwrap();
        return json!({"jobs_s": count as f64 / seconds});
    }

    let runtime = store
        .runtime(State)
        .queue_with_concurrency::<BenchQueue>(concurrency)
        .exit_when_processed(count as u64);
    let runtime = if case == "batch_worker" {
        runtime.worker::<BatchNoop, NoopJob>()
    } else {
        runtime.worker::<Noop, NoopJob>()
    };
    let runtime = if high_throughput {
        runtime.high_throughput()
    } else {
        runtime
    };
    if !matches!(case, "latency" | "end_to_end") {
        for _ in 0..count / BATCH {
            batch(store).await;
        }
        assert_eq!(store.enqueued_count(BenchQueue).await.unwrap(), count);
    }
    let started = Instant::now();
    if case == "end_to_end" {
        batch(store).await;
    }
    let producer = async {
        if case == "latency" {
            // Start from idle, then offer a job every 5 ms, independent of completions.
            let start = tokio::time::Instant::now() + Duration::from_millis(100);
            let mut tick = tokio::time::interval_at(start, Duration::from_millis(5));
            for _ in 0..count {
                tick.tick().await;
                let sent_ns = CLOCK.elapsed().as_nanos() as u64;
                store
                    .enqueue(BenchQueue, NoopJob { sent_ns })
                    .await
                    .unwrap();
            }
        } else if case == "end_to_end" {
            for _ in 1..count / BATCH {
                batch(store).await;
            }
        }
    };
    let (stats, ()) = tokio::join!(runtime.run(), producer);
    let seconds = started.elapsed().as_secs_f64();
    let stats = stats.unwrap();
    assert_eq!(stats.processed, count as u64);
    assert_eq!(stats.succeeded, count as u64);
    assert_eq!(store.jobs_count().await.unwrap(), 0);
    if case == "latency" {
        let mut times = PICKUP.lock().unwrap();
        assert_eq!(times.len(), count);
        times.sort_unstable();
        let ms = |p: usize| times[(count * p).div_ceil(100) - 1] as f64 / 1e6;
        let result = json!({"p50_ms": ms(50), "p95_ms": ms(95), "p99_ms": ms(99)});
        times.clear();
        result
    } else {
        json!({"jobs_s": count as f64 / seconds})
    }
}

// Use a disposable Redis. INFO counts the entire server, including periodic
// maintenance. The observer connection is excluded from the client count.
async fn idle(high_throughput: bool) -> serde_json::Value {
    use deadpool_redis::redis::{Client, InfoDict, cmd};
    let mut observer = Client::open(std::env::var("REDIS_URL").unwrap())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let info = |redis: &InfoDict, key: &str| redis.get::<u64>(key).unwrap();
    let baseline: InfoDict = cmd("INFO").query_async(&mut observer).await.unwrap();
    let store = Storage::builder()
        .namespace(format!("bench-{}", uuid::Uuid::new_v4()))
        .max_pool_size(8)
        .build_from_env()
        .unwrap();
    let mut runtime = store.runtime(State).worker::<Noop, NoopJob>();
    if high_throughput {
        runtime = runtime.high_throughput();
    }
    for i in 0..100 {
        runtime = runtime.queue_with(oxana::QueueConfig::as_static(format!("idle-{i}")));
    }
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let runtime = runtime.shutdown_on(async move { stopped.await.map_err(std::io::Error::other) });
    let measure = async {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let before: InfoDict = cmd("INFO").query_async(&mut observer).await.unwrap();
        let start = Instant::now();
        tokio::time::sleep(Duration::from_secs(10)).await;
        let after: InfoDict = cmd("INFO").query_async(&mut observer).await.unwrap();
        let seconds = start.elapsed().as_secs_f64();
        stop.send(()).unwrap();
        let commands = info(&after, "total_commands_processed")
            - info(&before, "total_commands_processed")
            - 1;
        json!({
            "commands_s": commands as f64 / seconds,
            "connections": info(&after,"connected_clients") - info(&baseline,"connected_clients"),
        })
    };
    let (stats, sample) = tokio::join!(runtime.run(), measure);
    assert_eq!(stats.unwrap().processed, 0);
    sample
}

#[tokio::main(worker_threads = 4)]
async fn main() {
    let mut args = std::env::args().skip(1);
    let case = args.next().expect("expected a benchmark case");
    let concurrency = match case.as_str() {
        "work" => args.next().unwrap().parse().unwrap(),
        "target_100k" | "batch_worker" | "end_to_end" => 100,
        _ => 10,
    };
    let high_throughput = match args.next().as_deref() {
        None => false,
        Some("--high-throughput") => true,
        Some(arg) => panic!("unknown option {arg}"),
    };
    assert!(
        args.next().is_none(),
        "unexpected extra benchmark arguments"
    );
    if case == "idle" {
        println!("{}", idle(high_throughput).await);
        return;
    }
    let count = match case.as_str() {
        "single" => 20_000,
        "batch" => 200_000,
        "work" | "end_to_end" => 30_000,
        "latency" => 1_980,
        "target_100k" | "batch_worker" => 100_000,
        _ => panic!("unknown case"),
    };
    std::sync::LazyLock::force(&CLOCK);
    let store = Storage::builder()
        .namespace(format!("bench-{}", uuid::Uuid::new_v4()))
        .build_from_env()
        .unwrap();
    // Use a backlog for latency warmup so only the timed runtime starts idle.
    let warmup = if case == "latency" { "work" } else { &case };
    trial(&store, warmup, 1_000, concurrency, high_throughput).await;
    let result = trial(&store, &case, count, concurrency, high_throughput).await;
    println!("{result}");
}
