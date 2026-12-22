use oxana::Worker;
use std::io;

struct PrivateOk;

pub struct PublicWorker;

#[oxana::worker(registry = None)]
impl PublicWorker {
    async fn process(&self, _: ()) -> Result<PrivateOk, io::Error> {
        Ok(PrivateOk)
    }
}

pub struct BorrowingWorker {
    ctx: oxana::Ctx<String>,
}

#[oxana::worker(context = String, registry = None)]
impl BorrowingWorker {
    async fn process(&self, _: ()) -> io::Result<&str> {
        Ok(&self.ctx)
    }
}

pub struct BorrowingBatch;

#[oxana::worker(registry = None, batch_size = 2, batch_timeout_ms = 50)]
impl BorrowingBatch {
    async fn process_batch<'a>(&'a self, _: Vec<oxana::BatchItem<()>>) -> io::Result<&'a Self> {
        Ok(self)
    }
}

#[tokio::test]
async fn inferred_error_is_independent_of_the_success_type() {
    fn check<W: Worker<(), Error = io::Error>>() {}
    check::<PublicWorker>();
    check::<BorrowingWorker>();
    check::<BorrowingBatch>();
    BorrowingBatch.run_batch(vec![]).await.unwrap();

    let worker = BorrowingWorker {
        ctx: oxana::Ctx::new("borrowed".into()),
    };
    assert_eq!(worker.process(()).await.unwrap(), "borrowed");
}
