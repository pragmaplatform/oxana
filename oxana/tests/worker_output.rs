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
    fn check<W: Worker<Job = (), Error = io::Error>>() {}
    check::<PublicWorker>();
    check::<BorrowingWorker>();
    check::<BorrowingBatch>();
    Worker::process_batch(&BorrowingBatch, vec![])
        .await
        .unwrap();

    let worker = BorrowingWorker {
        ctx: oxana::Ctx::new("borrowed".into()),
    };
    assert_eq!(worker.process(()).await.unwrap(), "borrowed");
}

type BorrowedResult<'a> = io::Result<&'a str>;
struct AliasWorker;

#[oxana::worker(registry = None)]
impl AliasWorker {
    async fn process(&'_ self, _: (), ctx: &oxana::JobContext) -> BorrowedResult {
        Ok(&ctx.meta.id)
    }
}

struct AliasBatch;

#[oxana::worker(registry = None, batch_size = 2, batch_timeout_ms = 50)]
impl AliasBatch {
    async fn process_batch(&self, _: Vec<oxana::BatchItem<()>>) -> BorrowedResult {
        Ok("batch")
    }
}

#[tokio::test]
async fn inferred_errors_support_elided_borrowed_aliases() {
    fn check<W: Worker<Job = (), Error = io::Error>>() {}
    check::<AliasWorker>();
    check::<AliasBatch>();
    let ctx = oxana::JobContext::for_test(oxana::JobMeta::new("single".into(), 0));
    assert_eq!(AliasWorker.process((), &ctx).await.unwrap(), "single");
    assert_eq!(AliasBatch.process_batch(vec![]).await.unwrap(), "batch");
}

// A bare serde_json path emitted by a derive would resolve here.
mod serde_json {}

#[test]
fn derives_resolve_json_through_oxana() {
    use oxana::{Job, Queue};

    #[derive(serde::Serialize, oxana::Job)]
    #[oxana(on_demand)]
    struct Request {
        id: u64,
    }
    #[derive(serde::Serialize, oxana::Queue)]
    #[oxana(registry = None, prefix = "tenant")]
    struct Tenant(u64);

    let template = Request::on_demand_args_template().unwrap();
    assert_eq!(template["id"], 0);
    assert_eq!(Tenant(42).key().unwrap(), "tenant#42");
}

#[tokio::test]
async fn test_contexts_share_updates_only_with_their_clones() -> Result<(), oxana::OxanaError> {
    use oxana::{BatchItem, JobContext, JobMeta, JobProgress, JobState};

    type Items = Vec<BatchItem<i64>>;
    struct Batch;
    #[oxana::worker(registry = None, job = i64, batch_size = 2, batch_timeout_ms = 50)]
    impl Batch {
        async fn process_batch(&self, items: Items) -> Result<(), oxana::OxanaError> {
            for item in items {
                item.ctx.state.update_progress((item.job, 10)).await?;
            }
            Ok(())
        }
    }

    let mut meta = JobMeta::new("one".into(), 0);
    meta.state = Some(3.into());
    let first = JobContext::for_test(meta);
    let second = JobContext::for_test(JobMeta::new("two".into(), 0));
    assert!(!first.is_cancelled());
    assert_eq!(first.state.load::<i64>().await?, Some(3));
    assert_eq!(second.state.progress().await?, None);
    Worker::process_batch(
        &Batch,
        vec![
            BatchItem {
                job: 4,
                ctx: first.clone(),
            },
            BatchItem {
                job: 7,
                ctx: second.clone(),
            },
        ],
    )
    .await?;
    assert_eq!(first.state.get::<i64>()?, Some(3));
    assert_eq!(second.state.get::<i64>()?, None);
    assert_eq!(
        first.state.progress().await?,
        Some(JobProgress::from((4, 10)))
    );
    assert_eq!(
        second.state.progress().await?,
        Some(JobProgress::from((7, 10)))
    );
    let separate = JobState::for_test(&first.meta);
    assert_eq!(separate.load::<i64>().await?, Some(3));
    Ok(())
}
