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

fn main() {}
