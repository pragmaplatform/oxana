//! Run with `cargo run -p oxana --example enqueue_recorder`. No Redis required.

use oxana::{Enqueue, Job, OxanaError, Queue, QueueConfig, testing::EnqueueRecorder};
use serde::{Deserialize, Serialize};

struct Mail;

impl Queue for Mail {
    fn to_config() -> QueueConfig {
        QueueConfig::as_static("mail")
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Welcome {
    user_id: u64,
}

impl Job for Welcome {}

// In production, construct Signup with an oxana::Storage.
struct Signup<E> {
    jobs: E,
}

impl<E: Enqueue> Signup<E> {
    async fn register(&self, user_id: u64) -> Result<(), OxanaError> {
        self.jobs.enqueue(Mail, Welcome { user_id }).await?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), OxanaError> {
    let recorder = EnqueueRecorder::default();
    let service = Signup {
        jobs: recorder.clone(),
    };
    service.register(42).await?;

    assert_eq!(recorder.count::<Welcome>(), 1);
    assert_eq!(recorder.jobs::<Welcome>()?, [Welcome { user_id: 42 }]);
    assert_eq!(recorder.envelopes()[0].queue, "mail");
    Ok(())
}
