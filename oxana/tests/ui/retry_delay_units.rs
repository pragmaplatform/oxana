struct Bare;
struct Conflict;
struct HookConflict;

#[oxana::worker(registry = None, retry_delay = 5)]
impl Bare {
    async fn process(&self, _: ()) -> std::io::Result<()> { Ok(()) }
}

#[oxana::worker(registry = None, retry_delay_secs = 1, retry_delay_ms = 5)]
impl Conflict {
    async fn process(&self, _: ()) -> std::io::Result<()> { Ok(()) }
}

#[oxana::worker(registry = None, retry_delay_ms = 5, retry_delay = Self::delay)]
impl HookConflict {
    async fn process(&self, _: ()) -> std::io::Result<()> { Ok(()) }
}

fn main() {}
