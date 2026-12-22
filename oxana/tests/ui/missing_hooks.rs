struct MissingTimeout;

#[oxana::worker(registry = None, timeout = Self::timeout)]
impl MissingTimeout {
    async fn process(&self, _: ()) -> std::io::Result<()> {
        Ok(())
    }
}

struct MissingRetries;

#[oxana::worker(registry = None, max_retries = Self::max_retries)]
impl MissingRetries {
    async fn process(&self, _: ()) -> std::io::Result<()> {
        Ok(())
    }
}

struct MissingDelay;

#[oxana::worker(registry = None, retry_delay = Self::retry_delay)]
impl MissingDelay {
    async fn process(&self, _: ()) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(serde::Serialize, oxana::Job)]
#[oxana(unique_id = Self::unique_id, throttle_cost = Self::throttle_cost)]
struct MissingJobHooks;

fn main() {}

struct MissingRawTimeout;

#[oxana::worker(registry = None, timeout = Self::r#timeout)]
impl MissingRawTimeout {
    async fn process(&self, _: ()) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(serde::Serialize, oxana::Job)]
#[oxana(unique_id = Self::r#unique_id)]
struct MissingRawUniqueId;
