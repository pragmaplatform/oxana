//! Set REDIS_URL and run `cargo run -p oxana --example batch_results`.

use oxana::{BatchItem, BatchResults, BoxError, Snooze, Terminal};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Serialize, oxana::Queue)]
#[oxana(registry = None, key = "mail", concurrency = 4)]
struct Mail;

#[derive(Serialize, Deserialize, oxana::Job)]
struct Email {
    recipient: String,
}

struct Sender;

#[oxana::worker(registry = None, batch_size = 4, batch_timeout_ms = 100, retry_delay_ms = 100)]
impl Sender {
    async fn process_batch(&self, jobs: Vec<BatchItem<Email>>) -> Result<(), BoxError> {
        let mut results = Vec::with_capacity(jobs.len());
        for BatchItem { job, ctx } in jobs {
            // Simulate a mail provider returning one response per recipient.
            let result: Result<(), BoxError> = match job.recipient.as_str() {
                "" => Err(Terminal("missing recipient".into()).into()),
                "busy@example.com" if ctx.meta.retries == 0 => Err("try again".into()),
                "later@example.com" if ctx.state.get::<bool>()?.is_none() => {
                    ctx.state.update(true).await?;
                    Err(Snooze(Duration::from_millis(200)).into())
                }
                _ => {
                    println!(
                        "Sent to {} after {} retries",
                        job.recipient, ctx.meta.retries
                    );
                    Ok(())
                }
            };
            results.push(result);
        }
        Err(BatchResults::new(results).into())
    }
}

#[tokio::main]
async fn main() -> Result<(), oxana::OxanaError> {
    let storage = oxana::Storage::builder()
        .namespace(format!("batch-results-{}", uuid::Uuid::new_v4()))
        .build_from_env()?;
    let recipients = [
        "now@example.com",
        "",
        "busy@example.com",
        "later@example.com",
    ];
    storage
        .enqueue_list(
            Mail,
            recipients.map(|recipient| Email {
                recipient: recipient.into(),
            }),
        )
        .await?;
    let stats = storage
        .runtime(())
        .queue::<Mail>()
        .worker::<Sender>()
        // Four initial attempts, one retry and one resumed snooze.
        .exit_when_processed(6)
        .run()
        .await?;
    assert_eq!((stats.processed, stats.succeeded, stats.failed), (6, 3, 2));
    assert_eq!(storage.dead_count().await?, 1);
    println!("Three emails sent. The missing recipient went to the dead queue.");
    Ok(())
}
