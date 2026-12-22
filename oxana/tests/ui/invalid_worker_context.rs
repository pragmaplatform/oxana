struct MissingContext;

#[oxana::worker(registry = None, ctx = state)]
impl MissingContext {
    async fn process(&self, _: ()) -> std::io::Result<()> {
        Ok(())
    }
}

struct OwnedContext;

#[oxana::worker(registry = None)]
impl OwnedContext {
    async fn process(&self, _: (), _: oxana::JobContext) -> std::io::Result<()> {
        Ok(())
    }
}

struct BatchContext;

#[oxana::worker(registry = None, batch_size = 2, batch_timeout_ms = 50)]
impl BatchContext {
    async fn process_batch(
        &self,
        _: Vec<oxana::BatchItem<()>>,
        ctx: &oxana::JobContext,
    ) -> std::io::Result<()> {
        Ok(())
    }
}

fn main() {}
