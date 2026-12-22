//! Start two instances with different OXANA_RUNTIME_ONLY_GROUPS values.
//! Run with the "seed" argument once to enqueue a job for each instance.

#[derive(oxana::QueueGroup)]
#[oxana(name = "mail")]
struct Notifications;

#[derive(oxana::QueueGroup)]
struct HeavyProcessing;

#[derive(oxana::Queue)]
#[oxana(registry = None, groups(Notifications))]
struct Email;

#[derive(oxana::Queue)]
#[oxana(registry = None, groups(HeavyProcessing))]
struct Reports;

#[derive(serde::Serialize, serde::Deserialize, oxana::Job)]
struct Message(String);

struct Printer;

#[oxana::worker(registry = None)]
impl Printer {
    async fn process(&self, message: Message) -> std::io::Result<()> {
        println!("Processed {}", message.0);
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), oxana::OxanaError> {
    let storage = oxana::Storage::builder()
        .namespace("env_example")
        .with_env()?
        .build_from_env()?;

    if std::env::args().nth(1).as_deref() == Some("seed") {
        storage.enqueue(Email, Message("email".into())).await?;
        storage.enqueue(Reports, Message("report".into())).await?;
        return Ok(());
    }

    // Application settings can also come from a file in any Serde format.
    let config: oxana::RuntimeConfig =
        serde_json::from_str(r#"{"shutdown_timeout":"2m","idle_poll_interval":"250ms"}"#)?;
    storage
        .runtime(())
        .with_config(config)?
        .with_env()?
        .queue::<Email>()
        .queue::<Reports>()
        .worker::<Printer>()
        .run()
        .await?;
    Ok(())
}
