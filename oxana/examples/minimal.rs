use serde::{Deserialize, Serialize};
use tracing_subscriber::{EnvFilter, fmt, prelude::*};

#[derive(oxana::Registry)]
struct ComponentRegistry(oxana::ComponentRegistry<WorkerContext>);

#[derive(Debug, thiserror::Error)]
enum WorkerError {}

struct WorkerContext {
    label: String,
}

#[derive(Debug, Serialize, Deserialize, oxana::Job)]
struct TestJob {
    sleep_s: u64,
}

struct TestWorker {
    ctx: oxana::Context<WorkerContext>,
}

#[oxana::worker(context = WorkerContext)]
impl TestWorker {
    async fn process(&self, job: TestJob, _ctx: &oxana::JobContext) -> Result<(), WorkerError> {
        println!("{} sleeping for {}s", self.ctx.label, job.sleep_s);
        tokio::time::sleep(std::time::Duration::from_secs(job.sleep_s)).await;
        Ok(())
    }
}

#[derive(Serialize, oxana::Queue)]
#[oxana(key = "one", concurrency = 2)]
struct QueueOne;

#[tokio::main]
pub async fn main() -> Result<(), oxana::OxanaError> {
    tracing_subscriber::registry()
        .with(fmt::layer())
        .with(EnvFilter::from_default_env())
        .init();

    let ctx = WorkerContext {
        label: "Example".into(),
    };
    let storage = oxana::Storage::builder().build_from_env()?;
    let runtime = storage
        .runtime(ctx)
        .register::<ComponentRegistry>()
        .shutdown_on_ctrl_c()
        .exit_when_processed(1);

    storage.enqueue(QueueOne, TestJob { sleep_s: 10 }).await?;
    storage.enqueue(QueueOne, TestJob { sleep_s: 5 }).await?;

    runtime.run().await?;

    Ok(())
}
