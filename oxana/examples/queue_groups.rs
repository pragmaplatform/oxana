//! Run two instances with the same registrations and different queue selections.
//! REDIS_URL=redis://127.0.0.1/ cargo run -p oxana --example queue_groups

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

#[derive(oxana::Queue)]
#[oxana(registry = None, groups(Background))]
struct Reports;

#[derive(serde::Serialize, serde::Deserialize, oxana::Job)]
struct Message(String);

type Instance = &'static str;

struct Printer {
    ctx: oxana::Ctx<Instance>,
}

#[oxana::worker(context = Instance, registry = None)]
impl Printer {
    async fn process(&self, message: Message) -> std::io::Result<()> {
        println!("{} processed {}", *self.ctx, message.0);
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), oxana::OxanaError> {
    let storage = oxana::Storage::builder()
        .namespace(uuid::Uuid::new_v4().to_string())
        .build_from_env()?;
    let instance = |label: Instance| {
        storage
            .runtime(label)
            .queue::<Email>()
            .queue::<Digest>()
            .queue::<Reports>()
            .worker::<Printer>()
    };

    storage.enqueue(Email, Message("email".into())).await?;
    storage.enqueue(Digest, Message("digest".into())).await?;
    storage.enqueue(Reports, Message("report".into())).await?;

    // The overlap belongs to the background instance.
    let interactive = instance("interactive")
        .only_group::<Notifications>()
        .except_group::<Background>()
        .exit_when_processed(1);
    let background = instance("background")
        .only_group::<Background>()
        .exit_when_processed(2);
    tokio::try_join!(interactive.run(), background.run())?;
    Ok(())
}
